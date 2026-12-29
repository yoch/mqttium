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
                .eq(self.retired_slots.iter().copied()),
            "the index of retired exchanges drifted from its rows"
        );
        SessionStatus {
            sessions: self.sessions.len(),
            bindings: self.session_by_conn.len(),
            retired_flights: self
                .retired_slots
                .iter()
                .filter(|&&index| self.slots[index].in_flight().is_some())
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
                            acks: Default::default(),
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
        let mut slot_indices: alloc::vec::Vec<usize> = self
            .slots_by_session
            .get(&session)
            .map(|set| set.iter().collect())
            .unwrap_or_default();
        // The index is unordered; slots are freed in index order, which
        // decides the slots later exchanges take and the order of the
        // finished ring (review D1).
        slot_indices.sort_unstable();
        for index in slot_indices {
            if self.slots[index].in_flight().is_some() {
                self.slots[index].retired = true;
                self.retired_slots.insert(index);
                continue;
            }
            let lease = self.slots[index].lease;
            if self.leases.release(lease) != Ok(ReleaseOutcome::Released) {
                return Err(CoreFault::StalePlan);
            }
            if let Some(done) = self.remove_slot_at(index)? {
                self.remember_finished(done)?;
            }
        }
        self.forget_empty_set(session);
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
mod tests {
    use super::super::*;
    use crate::contract::effects::{OwnerAuthority, SubmitResult};
    use crate::contract::ids::LogicalTime;
    use crate::contract::opening::{
        EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StartupNonce,
    };
    use crate::contract::session::{
        SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
        SessionExpiry, SessionGuard, SessionLifecycle,
    };
    use alloc::string::ToString;
    use alloc::vec::Vec;

    const TURN: TurnGrant = TurnGrant {
        work_limit: WorkUnits::new(u64::MAX),
    };
    struct Taking(Vec<OwnedEffect>);
    impl EffectSink for Taking {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
            self.0.push(effect);
            SubmitResult::Accepted
        })
        }
    }
    fn bound(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }
    fn bytes(value: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(value, 128).unwrap()
    }
    fn drain(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
        let mut sink = Taking(Vec::new());
        owner.dispatch(&mut sink);
        sink.0.into_iter().map(OwnedEffect::into_parts).collect()
    }
    fn apply(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
        let result = owner.step_checked(input, TURN);
        assert!(
            matches!(result, StepOutcome::Applied { .. }),
            "session_lifecycle_not_applied: {result:?}"
        );
        drain(owner)
    }
    fn world() -> Owner {
        world_with_outbox(32)
    }
    fn fresh_outbox(capacity: usize) -> Outbox {
        let incarnation = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
        let command = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command,
                outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
        authority
            .create_outbox(
                LogicalOwnerId::new(4),
                NonZeroUsize::new(capacity).unwrap(),
                bound(8),
            )
            .unwrap()
    }
    fn recovering_world_with_outbox(capacity: usize) -> Owner {
        let outbox = fresh_outbox(capacity);
        Owner::new(
            OwnerConfig {
                max_sessions: bound(1),
                max_routes: bound(4),
                max_exchanges: bound(8),
                max_deliveries: bound(8),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(1024),
                resolution_delay: LogicalDuration::new(1),
                retained_operations: bound(16),
                remembered_connections: bound(4),
                filter_key: FilterKey::new([7; 16]),
            },
            outbox,
        )
        .unwrap()
    }
    fn world_with_outbox(capacity: usize) -> Owner {
        let owner = recovering_world_with_outbox(capacity);
        recovered(owner)
    }
    /// The resolution delays of the prompt-resolution tests: an open is
    /// resolved first after `OPEN_DELAY`, every other time after `DELAY`.
    const DELAY: u64 = 10_000;
    const OPEN_DELAY: u64 = 1_000;
    /// A recovered owner of `sessions` sessions whose two resolution
    /// delays differ.
    fn prompt_world(sessions: u32) -> Owner {
        let outbox = fresh_outbox(64);
        let config = OwnerConfig {
            max_sessions: bound(sessions),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(DELAY),
            retained_operations: bound(16),
            remembered_connections: bound(4),
            filter_key: FilterKey::new([7; 16]),
        };
        let mut owner = Owner::new(config, outbox).unwrap();
        owner.set_open_resolution_delay(LogicalDuration::new(OPEN_DELAY));
        recovered(owner)
    }
    fn recovered(mut owner: Owner) -> Owner {
        let incarnation = owner.incarnation;
        let epoch = owner.epoch;
        let facts = [
            RecoveredFact::Epoch { incarnation, epoch },
            RecoveredFact::Limits {
                max_targets_per_admission: 2,
                max_topic_bytes: 128,
                max_payload_bytes: PayloadBytes::new(128),
            },
            RecoveredFact::RouteTable {
                revision: Revision::new(0),
            },
        ];
        assert!(
            apply(
                &mut owner,
                Input::Recovery {
                    facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                    last: true
                }
            )
            .is_empty()
        );
        owner
    }
    fn known(
        owner: &mut Owner,
        effects: &[(EffectId, Effect)],
        change: SessionChange,
    ) -> (OperationId, Vec<(EffectId, Effect)>) {
        let (effect, command) = effects
            .iter()
            .find_map(|(effect, item)| match item {
                Effect::Persist { command } => Some((*effect, command)),
                _ => None,
            })
            .expect("a canonical session command");
        let operation = command.recipe.operation();
        (
            operation,
            apply(
                owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(change),
                    )),
                },
            ),
        )
    }
    fn opened(session: u64, expiry: SessionExpiry) -> SessionChange {
        SessionChange::Opened {
            session: SessionId::new(session),
            revision: Revision::new(1),
            session_present: false,
            expiry,
            retired: None,
            route_revision: Revision::new(0),
            cancelled: SessionCancellations::default(),
        }
    }
    fn submit(
        owner: &mut Owner,
        connection: u64,
        client_id: &[u8],
        expiry: SessionExpiry,
    ) -> Vec<(EffectId, Effect)> {
        apply(
            owner,
            Input::OpenSession {
                connection: ConnectionGeneration::new(connection),
                client_id: bytes(client_id),
                clean_start: false,
                expiry,
            },
        )
    }
    fn closed(session: u64) -> SessionChange {
        SessionChange::Closed {
            session: SessionId::new(session),
            route_revision: Revision::new(0),
            cancelled: SessionCancellations::default(),
        }
    }
    fn answer(owner: &mut Owner, reply: StoreOutcome) -> Vec<(EffectId, Effect)> {
        let flight = owner.lifecycle.first().unwrap();
        let input = Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(reply),
        };
        apply(owner, input)
    }
    #[test]
    fn five_hundred_twelve_ephemeral_lifecycles_leave_only_bounded_rings() {
        let mut owner = world();
        for sid in 1..=512 {
            let first = submit(
                &mut owner,
                sid,
                sid.to_string().as_bytes(),
                SessionExpiry::OnDisconnect,
            );
            known(&mut owner, &first, opened(sid, SessionExpiry::OnDisconnect));
            let close = apply(
                &mut owner,
                Input::ConnectionClosed {
                    connection: ConnectionGeneration::new(sid),
                },
            );
            known(&mut owner, &close, closed(sid));
            let status = owner.session_status();
            assert_eq!(
                (
                    status.sessions,
                    status.bindings,
                    status.inbound,
                    status.outgoing,
                    status.retired_flights
                ),
                (0, 0, 0, 0, 0)
            );
            assert!(!status.lifecycle_pending);
            assert!(status.closed_generations <= 4);
            assert!(owner.finished.len() <= 16);
        }
        assert!(owner.routes.is_empty());
    }
    #[test]
    fn full_capacity_refuses_a_new_name_but_clean_start_replaces_in_one_slot() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
        known(&mut owner, &first, opened(1, SessionExpiry::Never));
        submit(&mut owner, 2, b"other", SessionExpiry::Never);
        let refusal = answer(
            &mut owner,
            StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded),
        );
        assert!(
            refusal
                .iter()
                .any(|(_, e)| matches!(e, Effect::SessionRefused { reason: 0x97, .. }))
        );
        assert_eq!(owner.sessions.as_slice()[0].id, SessionId::new(1));
        let replacement = apply(
            &mut owner,
            Input::OpenSession {
                connection: ConnectionGeneration::new(3),
                client_id: bytes(b"persistent"),
                clean_start: true,
                expiry: SessionExpiry::Never,
            },
        );
        let mut facts = opened(2, SessionExpiry::Never);
        if let SessionChange::Opened { retired, .. } = &mut facts {
            *retired = Some(SessionId::new(1));
        }
        known(&mut owner, &replacement, facts);
        assert_eq!(owner.sessions.len(), 1);
        assert_eq!(
            owner.connection_of(SessionId::new(2)),
            Some(ConnectionGeneration::new(3))
        );
        assert!(owner.connection_of(SessionId::new(1)).is_none());
    }
    #[test]
    fn closing_an_unknown_open_survives_eviction_from_the_closed_generation_ring() {
        let mut owner = world();
        let opening = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let original = owner.lifecycle.first().unwrap().clone();
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        for generation in 2..=10 {
            apply(
                &mut owner,
                Input::ConnectionClosed {
                    connection: ConnectionGeneration::new(generation),
                },
            );
        }
        assert!(
            !owner
                .closed
                .iter()
                .any(|g| *g == ConnectionGeneration::new(1))
        );
        assert_eq!(
            owner.opening_connection(),
            Some(ConnectionGeneration::new(1))
        );
        let (operation, followup) =
            known(&mut owner, &opening, opened(1, SessionExpiry::OnDisconnect));
        assert!(!followup.iter().any(|(_, e)| matches!(
            e,
            Effect::EmitFrame {
                frame: OutboundFrame::Connack { .. },
                ..
            }
        )));
        assert!(
            matches!(owner.lifecycle.first().unwrap().command.action, SessionAction::Close { guard, .. } if guard.session == SessionId::new(1) && guard.opened_by == Some(operation))
        );
        known(&mut owner, &followup, closed(1));
        let effects = apply(
            &mut owner,
            Input::StoreResult {
                effect: original.in_flight.answers.persist_id(),
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    opened(1, SessionExpiry::OnDisconnect),
                ))),
            },
        );
        assert!(effects.is_empty());
        assert_eq!(owner.session_status().sessions, 0);
    }
    #[test]
    fn resuming_an_infinite_session_with_zero_expiry_rebinds_before_later_closure() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
        let (old_token, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
        owner
            .push_route(Route {
                fully_covered: true,
                topic: bytes(b"kept"),
                target: SessionId::new(1),
                target_revision: Revision::new(1),
                max_qos: Qos::AtLeastOnce,
                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                identifier: None,
            })
            .unwrap();
        let resume = submit(&mut owner, 2, b"persistent", SessionExpiry::OnDisconnect);
        let mut facts = opened(1, SessionExpiry::OnDisconnect);
        if let SessionChange::Opened {
            session_present, ..
        } = &mut facts
        {
            *session_present = true;
        }
        let (new_token, frames) = known(&mut owner, &resume, facts);
        assert!(frames.iter().any(|(_, e)| matches!(
            e,
            Effect::EmitFrame {
                frame: OutboundFrame::Connack {
                    session_present: true
                },
                ..
            }
        )));
        assert_eq!(
            owner.routes.len(),
            1,
            "zero expiry applies on closure, not on resume"
        );
        assert!(
            apply(
                &mut owner,
                Input::EndSession {
                    connection: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(1)
                    },
                    opened_by: Some(old_token),
                    reason: SessionEndReason::Disconnect,
                }
            )
            .is_empty(),
            "old_session_close_rebound"
        );
        assert_eq!(
            owner.connection_of(SessionId::new(1)),
            Some(ConnectionGeneration::new(2))
        );
        let close = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(2),
            },
        );
        assert!(
            matches!(owner.lifecycle.first().unwrap().command.action, SessionAction::Close { guard, .. } if guard.opened_by == Some(new_token))
        );
        known(&mut owner, &close, closed(1));
        assert!(owner.routes.is_empty());
    }
    #[test]
    fn unknown_closure_keeps_capacity_and_resolves_the_same_operation() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        let original = owner.lifecycle.first().unwrap().clone();
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        assert_eq!(
            owner.sessions.len(),
            1,
            "session_capacity_released_before_close_commit"
        );
        let result = owner.step(
            Input::OpenSession {
                connection: ConnectionGeneration::new(2),
                client_id: bytes(b"other"),
                clean_start: false,
                expiry: SessionExpiry::Never,
            },
            TURN,
        );
        assert!(matches!(result, StepOutcome::NeedCapacity { .. }));
        let resolve = apply(
            &mut owner,
            Input::Deadline {
                token: original.in_flight.deadline().expect("armed"),
                now: LogicalTime::new(100),
            },
        );
        let (effect, operation) = resolve
            .iter()
            .find_map(|(id, e)| match e {
                Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                _ => None,
            })
            .unwrap();
        assert_eq!(operation, original.command.operation);
        apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    closed(1),
                ))),
            },
        );
        assert_eq!(owner.sessions.len(), 0);
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect: original.in_flight.answers.persist_id(),
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(closed(1))
                    ))
                }
            )
            .is_empty()
        );
        assert_eq!(owner.sessions.len(), 0);
    }
    #[test]
    fn a_two_slot_legacy_outbox_refuses_a_three_effect_takeover_without_mutation() {
        let mut owner = world_with_outbox(2);
        let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
        known(&mut owner, &first, opened(1, SessionExpiry::Never));
        let before = owner.sessions.as_slice().to_vec();
        let counters = owner.counters;
        let result = owner.step(
            Input::OpenSession {
                connection: ConnectionGeneration::new(2),
                client_id: bytes(b"persistent"),
                clean_start: true,
                expiry: SessionExpiry::Never,
            },
            TURN,
        );
        assert!(
            matches!(
                result,
                StepOutcome::Fatal(CoreFault::BoxTooSmall {
                    requested: 3,
                    capacity: 2
                })
            ),
            "{result:?}"
        );
        assert_eq!(owner.sessions.as_slice(), before.as_slice());
        assert_eq!(owner.counters, counters);
        assert!(!owner.session_status().lifecycle_pending);
        assert!(drain(&mut owner).is_empty());
    }
    #[test]
    fn reused_client_id_does_not_retarget_old_lifecycle_or_transport_facts() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"reusable", SessionExpiry::OnDisconnect);
        let original = owner.lifecycle.first().unwrap().clone();
        let (old_token, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        let close = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        let old_close = owner.lifecycle.first().unwrap().clone();
        known(&mut owner, &close, closed(1));
        let next = submit(&mut owner, 2, b"reusable", SessionExpiry::Never);
        let (new_token, _) = known(&mut owner, &next, opened(2, SessionExpiry::Never));
        let old_inputs = [
            Input::EndSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(old_token),
                reason: SessionEndReason::Disconnect,
            },
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
            Input::StoreResult {
                effect: original.in_flight.answers.persist_id(),
                operation: old_token,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    opened(1, SessionExpiry::OnDisconnect),
                ))),
            },
            Input::StoreResult {
                effect: old_close.in_flight.answers.persist_id(),
                operation: old_close.command.operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    closed(1),
                ))),
            },
        ];
        for input in old_inputs {
            assert!(
                apply(&mut owner, input).is_empty(),
                "old_incarnation_fact_retargeted"
            );
            assert_eq!(owner.sessions.len(), 1);
            assert_eq!(owner.sessions.as_slice()[0].id, SessionId::new(2));
            assert_eq!(owner.sessions.as_slice()[0].opened_by, Some(new_token));
            assert_eq!(
                owner.sessions.as_slice()[0].connection,
                Some(ConnectionGeneration::new(2))
            );
            assert!(owner.lifecycle.is_empty());
        }
    }
    #[test]
    fn refused_takeover_still_closes_the_disconnected_ephemeral_incarnation() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        let takeover = submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
        assert!(takeover.iter().any(|(_, e)| matches!(e, Effect::CloseConnection { connection, .. } if *connection == ConnectionGeneration::new(1))));
        let flight = owner.lifecycle.first().unwrap().clone();
        let effects = apply(
            &mut owner,
            Input::StoreResult {
                effect: flight.in_flight.answers.persist_id(),
                operation: flight.command.operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
            },
        );
        assert!(effects.iter().any(|(_, e)| matches!(e, Effect::SessionRefused { connection, .. } if *connection == ConnectionGeneration::new(2))));
        assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(opened_by)))), "disconnected_ephemeral_takeover_refusal_leaks_capacity");
    }
    #[test]
    fn impossible_committed_creation_at_full_capacity_is_refused_before_mutation() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
        known(&mut owner, &first, opened(1, SessionExpiry::Never));
        submit(&mut owner, 2, b"other", SessionExpiry::Never);
        let flight = owner.lifecycle.first().unwrap().clone();
        let previous = owner.sessions.as_slice().to_vec();
        let input = Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                opened(2, SessionExpiry::Never),
            ))),
        };
        assert!(
            matches!(
                owner.step(input, TURN),
                StepOutcome::Fatal(CoreFault::ContradictoryOutcome { .. })
            ),
            "committed_creation_exceeds_owner_capacity"
        );
        assert_eq!(owner.sessions.as_slice(), previous.as_slice());
        assert_eq!(owner.lifecycle.as_slice(), &[flight]);
        assert!(drain(&mut owner).is_empty());
    }
    fn wide_world(max_routes: u32) -> Owner {
        Owner::new(
            OwnerConfig {
                max_sessions: bound(4),
                max_routes: bound(max_routes),
                max_exchanges: bound(8),
                max_deliveries: bound(8),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(1024),
                resolution_delay: LogicalDuration::new(1),
                retained_operations: bound(16),
                remembered_connections: bound(4),
                filter_key: FilterKey::new([7; 16]),
            },
            fresh_outbox(32),
        )
        .unwrap()
    }
    /// The bytes of `prefix` followed by `n`, a name of a fixture.
    fn named(prefix: &str, n: u32) -> Vec<u8> {
        use core::fmt::Write;
        let mut name = alloc::string::String::new();
        write!(name, "{prefix}{n}").unwrap();
        name.into_bytes()
    }
    fn route_of(topic: &[u8], target: u64) -> Route {
        Route {
            fully_covered: true,
            topic: bytes(topic),
            target: SessionId::new(target),
            target_revision: Revision::new(1),
            max_qos: Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
            identifier: None,
        }
    }
    /// Retiring a session reads its own routes and moves one route for each
    /// at most, whatever the number of routes of the others; the end of a
    /// session without a route reads none.
    #[test]
    fn retiring_a_session_reads_its_own_routes_only() {
        for others in [16, 16_000] {
            let mut owner = wide_world(others + 8);
            for n in 0..8 {
                owner.push_route(route_of(&named("mine/", n), 3)).unwrap();
            }
            for n in 0..others {
                owner.push_route(route_of(&named("other/", n), 2)).unwrap();
            }
            use crate::work::Work;
            let counts = super::super::close_work::Counts::watch(&mut owner);
            let mut retire = |session: u64| {
                owner.retire_session(SessionId::new(session)).unwrap();
                [Work::RouteInspected, Work::RouteMoved].map(|work| counts.take(work))
            };
            assert_eq!(retire(1), [0, 0], "publisher: read, moved");
            assert_eq!(retire(3), [8, 8], "subscriber: read, moved");
            assert_eq!(owner.routes.len(), others as usize);
            assert!(
                owner
                    .routes
                    .as_slice()
                    .iter()
                    .all(|route| route.target == SessionId::new(2))
            );
        }
    }
    /// A lifecycle `Persist` is emitted only with room for its answer
    /// (`PersistRoom`), beside those already waiting in the box: an open
    /// that finds none is handed back, nothing drawn, and waits for the
    /// disposition of an answer.
    #[test]
    fn a_lifecycle_persist_is_emitted_only_with_room_for_its_answer() {
        let mut owner = prompt_world(4);
        let open = |n: u64, name: &[u8]| Input::OpenSession {
            connection: ConnectionGeneration::new(n),
            client_id: bytes(name),
            clean_start: false,
            expiry: SessionExpiry::Never,
        };
        owner.set_persist_room(PersistRoom { free: 0 });
        let counters = owner.counters;
        let outcome = owner.step_checked(open(1, b"first"), TURN);
        let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(
            (need.resource, need.wake),
            (Resource::ResultSlots, WakeCondition::ResourceReleased)
        );
        assert_eq!(owner.counters, counters, "persist_refusal_drew_an_identity");
        assert!(owner.lifecycle.is_empty() && owner.outbox.is_empty());
        // Room for one answer: the open is emitted; a second one, batch-safe,
        // waits while the first's `Persist` waits in the box.
        owner.set_persist_room(PersistRoom { free: 1 });
        let outcome = owner.step_checked(input, TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert_eq!(owner.outbox.control_persists(), 1);
        let outcome = owner.step_checked(open(2, b"second"), TURN);
        assert!(
            matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
            "{outcome:?}"
        );
        owner.set_persist_room(PersistRoom { free: 2 });
        let outcome = owner.step_checked(open(2, b"second"), TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert_eq!(owner.outbox.control_persists(), 2);
    }
    /// The follow-up of a refused takeover, the close of the disconnected
    /// ephemeral session, reuses the room its own answer's disposition
    /// returns: with that room alone, which the adapter counts for the step
    /// of that answer, the answer is applied and the close emitted; with
    /// none, the answer is handed back and nothing is applied.
    #[test]
    fn a_refused_takeovers_close_reuses_the_room_of_its_own_answer() {
        let mut owner = world();
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        let _ = submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
        let flight = owner.lifecycle.first().unwrap().clone();
        let refusal = || Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        };
        owner.set_persist_room(PersistRoom { free: 0 });
        let outcome = owner.step_checked(refusal(), TURN);
        assert!(
            matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
            "{outcome:?}"
        );
        assert_eq!(owner.lifecycle.len(), 1);
        assert_eq!(
            owner.lifecycle[0].command.operation,
            flight.command.operation
        );
        owner.set_persist_room(PersistRoom { free: 1 });
        let effects = apply(&mut owner, refusal());
        assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(opened_by)))), "refused_takeover_close_not_emitted");
    }
    /// The follow-up of an ephemeral open whose transport closed before its
    /// answer, the close of the session it opened, reuses the room of that
    /// answer in the same way.
    #[test]
    fn a_closed_opens_close_reuses_the_room_of_its_own_answer() {
        let mut owner = world();
        let _ = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let _ = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        let flight = owner.lifecycle.first().unwrap().clone();
        assert!(flight.connection_closed);
        let committed = || Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                opened(1, SessionExpiry::OnDisconnect),
            ))),
        };
        owner.set_persist_room(PersistRoom { free: 0 });
        let outcome = owner.step_checked(committed(), TURN);
        assert!(
            matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
            "{outcome:?}"
        );
        assert!(owner.sessions.is_empty(), "the refused answer was applied");
        owner.set_persist_room(PersistRoom { free: 1 });
        let effects = apply(&mut owner, committed());
        assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(flight.command.operation)))), "closed_open_close_not_emitted");
    }
    #[test]
    fn a_new_ephemeral_session_ends_and_releases_the_owner_slot() {
        let mut owner = world();
        let connection = ConnectionGeneration::new(1);
        let opened = apply(
            &mut owner,
            Input::OpenSession {
                connection,
                client_id: bytes(b"ephemeral"),
                clean_start: false,
                expiry: SessionExpiry::OnDisconnect,
            },
        );
        assert_eq!(
            owner.sessions.len(),
            0,
            "creation is not known at submission"
        );
        let (_, frames) = known(
            &mut owner,
            &opened,
            SessionChange::Opened {
                session: SessionId::new(1),
                revision: Revision::new(1),
                session_present: false,
                expiry: SessionExpiry::OnDisconnect,
                retired: None,
                route_revision: Revision::new(0),
                cancelled: SessionCancellations::default(),
            },
        );
        assert!(
            frames.iter().any(|(_, effect)| matches!(
                effect,
                Effect::EmitFrame {
                    frame: OutboundFrame::Connack {
                        session_present: false
                    },
                    ..
                }
            )),
            "known durable creation must precede CONNACK"
        );
        let close = apply(&mut owner, Input::ConnectionClosed { connection });
        assert_eq!(
            owner.sessions.len(),
            1,
            "closure is not known at submission"
        );
        known(
            &mut owner,
            &close,
            SessionChange::Closed {
                session: SessionId::new(1),
                route_revision: Revision::new(0),
                cancelled: SessionCancellations::default(),
            },
        );
        assert!(
            owner.sessions.is_empty(),
            "terminal_session_owner_history_retained"
        );
        assert!(owner.slots.is_empty());
    }
    fn submit_at(
        owner: &mut Owner,
        generation: u64,
        name: &[u8],
        expiry: SessionExpiry,
        now: u64,
    ) -> Vec<(EffectId, Effect)> {
        apply(
            owner,
            Input::OpenSessionAt {
                connection: ConnectionGeneration::new(generation),
                client_id: bytes(name),
                clean_start: false,
                expiry,
                now,
            },
        )
    }
    fn detach_at(
        owner: &mut Owner,
        generation: u64,
        opened_by: OperationId,
        expiry: SessionExpiry,
        observed_at: u64,
    ) -> SessionDetachment {
        let effects = apply(
            owner,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(generation),
                },
                opened_by: Some(opened_by),
                expiry,
                observed_at,
            },
        );
        let detached = SessionDetachment {
            operation: owner.lifecycle.first().unwrap().command.operation,
            deadline: expiry.deadline(observed_at).unwrap(),
        };
        let (_, emitted) = known(
            owner,
            &effects,
            SessionChange::Detached {
                session: SessionId::new(1),
                expiry,
                detached,
            },
        );
        assert!(
            emitted
                .iter()
                .all(|(_, e)| matches!(e, Effect::SessionChanged { .. }))
        );
        detached
    }
    #[test]
    fn finite_open_retains_the_admissible_time_in_its_canonical_recipe() {
        let mut owner = world();
        let effects = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(7), 42);
        assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::OpenAt { expiry: SessionExpiry::After(7), now: 42, .. }, .. })))), "finite_open_lost_authoritative_observation");
        known(&mut owner, &effects, opened(1, SessionExpiry::After(7)));
        assert_eq!(
            owner.connection_of(SessionId::new(1)),
            Some(ConnectionGeneration::new(1))
        );
    }
    #[test]
    fn finite_detachment_unknown_result_keeps_the_original_deadline_and_operation() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 9);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        apply(
            &mut owner,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(opened_by),
                expiry: SessionExpiry::After(1),
                observed_at: 123,
            },
        );
        let original = owner.lifecycle.first().unwrap().clone();
        assert!(matches!(
            original.command.action,
            SessionAction::Detach {
                observed_at: 123,
                ..
            }
        ));
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        assert!(owner.sessions.as_slice()[0].detached.is_none());
        assert_eq!(
            owner.sessions.len(),
            1,
            "detach_unknown_freed_session_capacity"
        );
        let resolution = apply(
            &mut owner,
            Input::Deadline {
                token: original.in_flight.deadline().expect("armed"),
                now: LogicalTime::new(10_000),
            },
        );
        let (effect, operation) = resolution
            .iter()
            .find_map(|(id, e)| match e {
                Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                _ => None,
            })
            .unwrap();
        assert_eq!(operation, original.command.operation);
        assert_eq!(owner.lifecycle.first().unwrap().command, original.command);
        let detached = SessionDetachment {
            operation,
            deadline: Some(1_000_000_123),
        };
        apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Detached {
                        session: SessionId::new(1),
                        expiry: SessionExpiry::After(1),
                        detached,
                    },
                ))),
            },
        );
        assert_eq!(owner.sessions.as_slice()[0].detached(), Some(detached));
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(opened_by)
                    },
                    detached,
                    now: 1_000_000_122
                }
            )
            .is_empty()
        );
        let expiry = apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by),
                },
                detached,
                now: 1_000_000_123,
            },
        );
        let (_, emitted) = known(&mut owner, &expiry, closed(1));
        assert!(
            matches!(
                emitted.as_slice(),
                [(
                    _,
                    Effect::SessionChanged {
                        connection: None,
                        ..
                    }
                )]
            ),
            "transportless_expiry_exposed_a_phantom_generation"
        );
        assert!(owner.sessions.is_empty());
    }
    #[test]
    fn time_aware_open_decides_expiry_even_when_the_timer_has_not_run() {
        for now in [999_999_999, 1_000_000_000, 1_000_000_001] {
            let mut owner = world();
            let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
            let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
            let next = submit_at(&mut owner, 2, b"finite", SessionExpiry::After(1), now);
            let resumes = now < 1_000_000_000;
            let mut change = opened(if resumes { 1 } else { 2 }, SessionExpiry::After(1));
            if let SessionChange::Opened {
                session_present,
                retired,
                ..
            } = &mut change
            {
                *session_present = resumes;
                *retired = (!resumes).then_some(SessionId::new(1));
            }
            let (_, frames) = known(&mut owner, &next, change);
            assert!(frames.iter().any(|(_, e)| matches!(e, Effect::EmitFrame { frame: OutboundFrame::Connack { session_present }, .. } if *session_present == resumes)), "resume_after_deadline_depended_on_timer_delivery");
            assert!(owner.sessions.as_slice()[0].detached.is_none());
            assert!(
                apply(
                    &mut owner,
                    Input::ExpireSession {
                        guard: SessionGuard {
                            session: SessionId::new(1),
                            opened_by: Some(opened_by)
                        },
                        detached,
                        now: u64::MAX
                    }
                )
                .is_empty(),
                "old_timer_rebound_after_open"
            );
            assert_eq!(owner.sessions.len(), 1);
            assert_eq!(
                owner.sessions.as_slice()[0].connection,
                Some(ConnectionGeneration::new(2))
            );
        }
    }
    #[test]
    fn a_detachment_and_timer_cannot_rearm_or_terminate_a_new_occurrence() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (old_open, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        let old_detached = detach_at(&mut owner, 1, old_open, SessionExpiry::After(1), 0);
        assert!(
            apply(
                &mut owner,
                Input::DetachSession {
                    connection: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(1)
                    },
                    opened_by: Some(old_open),
                    expiry: SessionExpiry::After(7),
                    observed_at: 17
                }
            )
            .is_empty(),
            "duplicate_detachment_rearmed_deadline"
        );
        let resume = submit_at(&mut owner, 2, b"finite", SessionExpiry::After(1), 1);
        let mut resumed = opened(1, SessionExpiry::After(1));
        if let SessionChange::Opened {
            session_present, ..
        } = &mut resumed
        {
            *session_present = true;
        }
        let (new_open, _) = known(&mut owner, &resume, resumed);
        let current_detached = detach_at(&mut owner, 2, new_open, SessionExpiry::After(1), 100);
        assert_ne!(old_detached.operation, current_detached.operation);
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(old_open)
                    },
                    detached: old_detached,
                    now: u64::MAX
                }
            )
            .is_empty()
        );
        assert_eq!(
            owner.sessions.as_slice()[0].detached(),
            Some(current_detached)
        );
        let expiry = apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(new_open),
                },
                detached: current_detached,
                now: 1_000_000_100,
            },
        );
        known(&mut owner, &expiry, closed(1));
        assert!(owner.sessions.is_empty());
    }
    #[test]
    fn finite_open_on_a_lost_transport_never_invents_a_later_close_instant() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        let (opened_by, effects) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        assert!(
            effects
                .iter()
                .all(|(_, e)| matches!(e, Effect::SessionChanged { .. })),
            "closed_open_recomputed_a_detachment_instant"
        );
        assert!(owner.connection_of(SessionId::new(1)).is_none());
        assert!(owner.sessions.as_slice()[0].detached.is_none());
        let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 123);
        assert_eq!(detached.deadline, Some(1_000_000_123));
    }
    #[test]
    fn an_active_finite_session_cannot_be_expired_and_never_override_has_no_deadline() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        let invented = SessionDetachment {
            operation: opened_by,
            deadline: Some(1),
        };
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(opened_by)
                    },
                    detached: invented,
                    now: u64::MAX
                }
            )
            .is_empty(),
            "active_session_expired"
        );
        let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 3);
        assert_eq!(detached.deadline, None);
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(opened_by)
                    },
                    detached,
                    now: u64::MAX
                }
            )
            .is_empty()
        );
        let next = submit_at(&mut owner, 2, b"finite", SessionExpiry::Never, u64::MAX);
        let mut resumed = opened(1, SessionExpiry::Never);
        if let SessionChange::Opened {
            session_present, ..
        } = &mut resumed
        {
            *session_present = true;
        }
        known(&mut owner, &next, resumed);
        assert!(owner.sessions.as_slice()[0].detached.is_none());
        assert_eq!(owner.sessions.as_slice()[0].expiry, SessionExpiry::Never);
    }
    #[test]
    fn repeated_finite_rearms_keep_only_the_live_session_and_bounded_rings() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (mut token, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        for generation in 1..=64 {
            let detached = detach_at(
                &mut owner,
                generation,
                token,
                SessionExpiry::After(1),
                generation,
            );
            let next = submit_at(
                &mut owner,
                generation + 1,
                b"finite",
                SessionExpiry::After(1),
                generation + 1,
            );
            let mut resumed = opened(1, SessionExpiry::After(1));
            if let SessionChange::Opened {
                session_present, ..
            } = &mut resumed
            {
                *session_present = true;
            }
            let (new_token, _) = known(&mut owner, &next, resumed);
            assert!(
                apply(
                    &mut owner,
                    Input::ExpireSession {
                        guard: SessionGuard {
                            session: SessionId::new(1),
                            opened_by: Some(token)
                        },
                        detached,
                        now: u64::MAX
                    }
                )
                .is_empty()
            );
            token = new_token;
            assert_eq!(owner.sessions.len(), 1);
            assert!(owner.finished.len() <= 16);
            assert!(owner.closed.len() <= 4);
            assert!(!owner.session_status().lifecycle_pending);
        }
    }

    #[test]
    fn a_contradictory_detachment_deadline_cannot_become_durable_knowledge() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        apply(
            &mut owner,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(opened_by),
                expiry: SessionExpiry::After(1),
                observed_at: 123,
            },
        );
        let flight = owner.lifecycle.first().unwrap().clone();
        let outcome = owner.step(
            Input::StoreResult {
                effect: flight.in_flight.answers.persist_id(),
                operation: flight.command.operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Detached {
                        session: SessionId::new(1),
                        expiry: SessionExpiry::After(1),
                        detached: SessionDetachment {
                            operation: flight.command.operation,
                            deadline: Some(1_000_000_124),
                        },
                    },
                ))),
            },
            TURN,
        );
        assert!(
            matches!(outcome, StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation }) if operation == flight.command.operation),
            "detach_result_recalculated_deadline"
        );
        assert!(owner.sessions.as_slice()[0].detached.is_none());
        assert_eq!(owner.lifecycle.first().unwrap().command, flight.command);
    }

    #[test]
    fn expiry_unknown_result_keeps_capacity_until_the_original_operation_resolves() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by),
                },
                detached,
                now: 1_000_000_000,
            },
        );
        let flight = owner.lifecycle.first().unwrap().clone();
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        assert_eq!(
            owner.sessions.len(),
            1,
            "expiry_unknown_freed_session_capacity"
        );
        assert_eq!(owner.sessions.as_slice()[0].detached(), Some(detached));
        let resolution = apply(
            &mut owner,
            Input::Deadline {
                token: flight.in_flight.deadline().expect("armed"),
                now: LogicalTime::new(10_000),
            },
        );
        let (effect, operation) = resolution
            .iter()
            .find_map(|(effect, e)| match e {
                Effect::ResolveAndFence { operation } => Some((*effect, *operation)),
                _ => None,
            })
            .unwrap();
        assert_eq!(operation, flight.command.operation);
        apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    closed(1),
                ))),
            },
        );
        assert!(owner.sessions.is_empty());
        let next = submit_at(
            &mut owner,
            2,
            b"replacement",
            SessionExpiry::Never,
            2_000_000_000,
        );
        known(&mut owner, &next, opened(2, SessionExpiry::Never));
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(closed(1))
                    ))
                }
            )
            .is_empty(),
            "old_expiry_result_ended_a_new_incarnation"
        );
        assert_eq!(
            owner.connection_of(SessionId::new(2)),
            Some(ConnectionGeneration::new(2))
        );
    }

    /// A revocation ends a detached session whatever its expiry, as a
    /// transportless close with the revoked reason; it does nothing to a
    /// session a connection is bound to, nor to another incarnation.
    #[test]
    fn a_revocation_closes_only_the_detached_session_it_names() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"kept", SessionExpiry::Never, 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
        let guard = SessionGuard {
            session: SessionId::new(1),
            opened_by: Some(opened_by),
        };
        // Bound to its connection: nothing.
        assert!(
            apply(
                &mut owner,
                Input::EndAbsentSession {
                    guard,
                    reason: SessionEndReason::PolicyRevoked
                }
            )
            .is_empty()
        );
        assert!(owner.lifecycle.is_empty(), "revoked_a_live_session");
        detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 0);
        // Another incarnation: nothing.
        let stale = SessionGuard {
            session: SessionId::new(1),
            opened_by: None,
        };
        assert!(
            apply(
                &mut owner,
                Input::EndAbsentSession {
                    guard: stale,
                    reason: SessionEndReason::PolicyRevoked
                }
            )
            .is_empty()
        );
        assert!(owner.lifecycle.is_empty(), "revoked_another_incarnation");
        apply(
            &mut owner,
            Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            },
        );
        let flight = owner.lifecycle.first().expect("a revocation flight");
        assert_eq!(
            flight.command.action,
            SessionAction::Close {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            }
        );
        let effects = answer(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
        );
        assert!(
            effects.iter().any(|(_, e)| matches!(
                e,
                Effect::SessionChanged {
                    connection: None,
                    change: SessionChange::Closed { .. },
                    ..
                }
            )),
            "revocation_named_a_connection: {effects:?}"
        );
        assert!(owner.sessions.is_empty());
    }

    /// A revocation is in flight from its submission to the store's
    /// answer: committed, the session ends; refused, it is held and may be
    /// revoked again; fenced, its end stays owed and in flight.
    #[test]
    fn a_revocation_is_in_flight_until_the_store_answers_it() {
        for (label, outcome, held, in_flight) in [
            (
                "committed",
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
                false,
                false,
            ),
            (
                "refused",
                StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
                true,
                false,
            ),
            (
                "fenced",
                StoreOutcome::RejectedCertain(RejectReason::Fenced),
                true,
                true,
            ),
        ] {
            let mut owner = world();
            let first = submit_at(&mut owner, 1, b"kept", SessionExpiry::Never, 0);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
            let guard = SessionGuard {
                session: SessionId::new(1),
                opened_by: Some(opened_by),
            };
            detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 0);
            assert!(
                !owner.session_operation_in_flight(guard),
                "before the revocation"
            );
            apply(
                &mut owner,
                Input::EndAbsentSession {
                    guard,
                    reason: SessionEndReason::PolicyRevoked,
                },
            );
            assert!(owner.session_operation_in_flight(guard), "submitted");
            answer(&mut owner, outcome);
            assert_eq!(owner.sessions.is_empty(), !held, "{label}");
            assert_eq!(
                owner.session_operation_in_flight(guard),
                in_flight,
                "{label}"
            );
            // Another incarnation of the session is not held back.
            let other = SessionGuard {
                session: guard.session,
                opened_by: None,
            };
            assert!(
                !owner.session_operation_in_flight(other),
                "{label}: another incarnation"
            );
        }
    }
    #[test]
    fn an_expired_open_cannot_claim_session_present_because_the_timer_was_delayed() {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
        submit_at(
            &mut owner,
            2,
            b"finite",
            SessionExpiry::After(1),
            1_000_000_000,
        );
        let flight = owner.lifecycle.first().unwrap().clone();
        let mut wrong = opened(1, SessionExpiry::After(1));
        if let SessionChange::Opened {
            session_present, ..
        } = &mut wrong
        {
            *session_present = true;
        }
        let outcome = owner.step(
            Input::StoreResult {
                effect: flight.in_flight.answers.persist_id(),
                operation: flight.command.operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    wrong,
                ))),
            },
            TURN,
        );
        assert!(
            matches!(outcome, StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation }) if operation == flight.command.operation),
            "expired_open_resumed_without_timer"
        );
        assert!(owner.sessions.as_slice()[0].detached.is_some());
    }
    #[test]
    fn recovery_refuses_a_finite_deadline_earlier_than_its_minimum_interval() {
        for seconds in [1, u32::MAX - 1] {
            let minimum = u64::from(seconds) * 1_000_000_000;
            for deadline in [0, minimum - 1, minimum, minimum + 1] {
                let mut owner = recovering_world_with_outbox(32);
                let operation = OperationId::new(
                    owner.incarnation,
                    RunEpoch::new(1),
                    LogicalOwnerId::new(4),
                    OperationSeq::new(1),
                );
                let facts = [
                    RecoveredFact::Epoch {
                        incarnation: owner.incarnation,
                        epoch: owner.epoch,
                    },
                    RecoveredFact::Limits {
                        max_targets_per_admission: 2,
                        max_topic_bytes: 128,
                        max_payload_bytes: PayloadBytes::new(128),
                    },
                    RecoveredFact::RouteTable {
                        revision: Revision::new(0),
                    },
                    RecoveredFact::Session {
                        session: SessionId::new(1),
                        client_id: bytes(b"finite"),
                        revision: Revision::new(1),
                        expiry: SessionExpiry::After(seconds),
                        opened_by: Some(operation),
                        detached: Some(SessionDetachment {
                            operation,
                            deadline: Some(deadline),
                        }),
                        owner: None,
                    },
                ];
                let outcome = owner.step(
                    Input::Recovery {
                        facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                        last: true,
                    },
                    TURN,
                );
                if deadline < minimum {
                    assert!(
                        matches!(outcome, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
                        "finite_recovery_accepted_impossible_deadline"
                    );
                    assert!(owner.is_recovering());
                    assert!(owner.sessions.is_empty());
                } else {
                    assert!(matches!(outcome, StepOutcome::Applied { .. }));
                    assert!(!owner.is_recovering());
                    assert_eq!(
                        owner.sessions.as_slice()[0].detached().unwrap().deadline,
                        Some(deadline)
                    );
                }
            }
        }
    }

    /// Replays `models/session-open-batch/MSessionOpenBatch.tla`:
    /// concurrent distinct opens pipeline up to headroom, same-client /
    /// same-connection / capacity-overflow transitions serialize cleanly, and
    /// out-of-order commits preserve owner/store consistency.
    #[test]
    fn concurrent_distinct_opens_pipeline_and_serialize_conflicts() {
        let incarnation = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
        let command = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command,
                outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
        let outbox = authority
            .create_outbox(
                LogicalOwnerId::new(4),
                NonZeroUsize::new(64).unwrap(),
                bound(8),
            )
            .unwrap();
        let mut owner = Owner::new(
            OwnerConfig {
                max_sessions: bound(3),
                max_routes: bound(4),
                max_exchanges: bound(8),
                max_deliveries: bound(8),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(1024),
                resolution_delay: LogicalDuration::new(1),
                retained_operations: bound(16),
                remembered_connections: bound(8),
                filter_key: FilterKey::new([7; 16]),
            },
            outbox,
        )
        .unwrap();
        let facts = [
            RecoveredFact::Epoch {
                incarnation: owner.incarnation,
                epoch: owner.epoch,
            },
            RecoveredFact::Limits {
                max_targets_per_admission: 2,
                max_topic_bytes: 128,
                max_payload_bytes: PayloadBytes::new(128),
            },
            RecoveredFact::RouteTable {
                revision: Revision::new(0),
            },
        ];
        assert!(
            apply(
                &mut owner,
                Input::Recovery {
                    facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                    last: true,
                },
            )
            .is_empty()
        );

        let open_will = |owner: &mut Owner,
                         generation: u64,
                         client_id: &[u8],
                         clean_start: bool,
                         expiry: SessionExpiry,
                         now: u64| {
            owner.step(
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(generation),
                    client_id: bytes(client_id),
                    clean_start,
                    expiry,
                    now,
                    will: None,
                },
                TURN,
            )
        };

        // 1. Concurrent distinct opens pipeline (replays NeverBatched witness).
        assert!(matches!(
            open_will(&mut owner, 1, b"c1", false, SessionExpiry::OnDisconnect, 1),
            StepOutcome::Applied { .. }
        ));
        let e1 = drain(&mut owner);
        assert!(matches!(
            open_will(&mut owner, 2, b"c2", false, SessionExpiry::Never, 2),
            StepOutcome::Applied { .. }
        ));
        let e2 = drain(&mut owner);
        assert_eq!(owner.lifecycle_count(), 2);

        // 2. Same-client and same-connection opens serialize (replays mut-same-client).
        assert!(matches!(
            open_will(&mut owner, 3, b"c1", false, SessionExpiry::Never, 3),
            StepOutcome::NeedCapacity { .. }
        ));
        assert!(matches!(
            open_will(&mut owner, 1, b"c3", false, SessionExpiry::Never, 3),
            StepOutcome::NeedCapacity { .. }
        ));

        // 3. Third distinct open fits max_sessions=3; fourth is refused until capacity frees
        // (replays mut-no-capacity).
        assert!(matches!(
            open_will(&mut owner, 4, b"c3", false, SessionExpiry::Never, 4),
            StepOutcome::Applied { .. }
        ));
        let e3 = drain(&mut owner);
        assert_eq!(owner.lifecycle_count(), 3);
        assert!(matches!(
            open_will(&mut owner, 5, b"c4", false, SessionExpiry::Never, 5),
            StepOutcome::NeedCapacity { .. }
        ));

        // 4. Out-of-order commits (c2, then c3, then c1) deliver each peer its own CONNACK.
        let (op2, f2) = known(&mut owner, &e2, opened(2, SessionExpiry::Never));
        assert!(f2.iter().any(|(_, e)| matches!(
            e,
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Connack { session_present: false },
                ..
            } if connection.generation == ConnectionGeneration::new(2)
        )));
        let (op3, f3) = known(&mut owner, &e3, opened(3, SessionExpiry::Never));
        assert!(f3.iter().any(|(_, e)| matches!(
            e,
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Connack { session_present: false },
                ..
            } if connection.generation == ConnectionGeneration::new(4)
        )));
        let (op1, f1) = known(&mut owner, &e1, opened(1, SessionExpiry::OnDisconnect));
        assert!(f1.iter().any(|(_, e)| matches!(
            e,
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Connack { session_present: false },
                ..
            } if connection.generation == ConnectionGeneration::new(1)
        )));
        assert_eq!(owner.lifecycle_count(), 0);
        assert_eq!(owner.sessions.len(), 3);

        // 5. Detach c2, then start a non-destructive resume of c2.
        let detach_c2 = apply(
            &mut owner,
            Input::EndSessionWill {
                connection: ConnectionKey {
                    session: SessionId::new(2),
                    generation: ConnectionGeneration::new(2),
                },
                opened_by: Some(op2),
                expiry: SessionExpiry::Never,
                observed_at: 10,
                publish: false,
            },
        );
        let detach_op = owner.lifecycle.first().unwrap().command.operation;
        known(
            &mut owner,
            &detach_c2,
            SessionChange::Detached {
                session: SessionId::new(2),
                expiry: SessionExpiry::Never,
                detached: SessionDetachment {
                    operation: detach_op,
                    deadline: None,
                },
            },
        );
        assert!(matches!(
            open_will(&mut owner, 6, b"c2", false, SessionExpiry::Never, 20),
            StepOutcome::Applied { .. }
        ));
        let e2_resume = drain(&mut owner);
        assert_eq!(owner.lifecycle_count(), 1);
        // The end of c1, another session, joins the resume (ADR 0069,
        // section 3; replays MLifecycleBatch's reach-mixed-group).
        let close_c1 = apply(
            &mut owner,
            Input::EndSessionWill {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(op1),
                expiry: SessionExpiry::OnDisconnect,
                observed_at: 21,
                publish: false,
            },
        );
        assert_eq!(owner.lifecycle_count(), 2);
        // 6. The sessions are full: a fresh open of c4 finds no slot in
        // c1's uncommitted close (replays mut-expiry-counts-free).
        assert!(matches!(
            open_will(&mut owner, 8, b"c4", false, SessionExpiry::Never, 31),
            StepOutcome::NeedCapacity { .. }
        ));
        let mut resumed = opened(2, SessionExpiry::Never);
        if let SessionChange::Opened {
            session_present, ..
        } = &mut resumed
        {
            *session_present = true;
        }
        known(&mut owner, &e2_resume, resumed);
        known(&mut owner, &close_c1, closed(1));
        assert_eq!(owner.lifecycle_count(), 0);
        assert_eq!(owner.sessions.len(), 2);

        // With c1 retired, c4 opens cleanly and c3's binding remained untouched.
        assert!(matches!(
            open_will(&mut owner, 8, b"c4", false, SessionExpiry::Never, 32),
            StepOutcome::Applied { .. }
        ));
        let e4 = drain(&mut owner);
        known(&mut owner, &e4, opened(4, SessionExpiry::Never));
        assert_eq!(owner.sessions.len(), 3);
        assert_eq!(
            owner.connection_of(SessionId::new(3)),
            Some(ConnectionGeneration::new(4))
        );
        let _ = op3;
    }

    /// A recovered owner whose session table is full (`max_sessions = 2`):
    /// `detached-1` (session 1, no connection) and `active-2` (session 2).
    fn mixed_capacity_owner() -> Owner {
        let incarnation = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(incarnation, StartupNonce::new([9; 16]));
        let command = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command,
                outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
        let outbox = authority
            .create_outbox(
                LogicalOwnerId::new(4),
                NonZeroUsize::new(64).unwrap(),
                bound(8),
            )
            .unwrap();
        let mut owner = Owner::new(
            OwnerConfig {
                max_sessions: bound(2),
                max_routes: bound(4),
                max_exchanges: bound(8),
                max_deliveries: bound(8),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(1024),
                resolution_delay: LogicalDuration::new(1),
                retained_operations: bound(16),
                remembered_connections: bound(8),
                filter_key: FilterKey::new([7; 16]),
            },
            outbox,
        )
        .unwrap();
        let facts = [
            RecoveredFact::Epoch {
                incarnation: owner.incarnation,
                epoch: owner.epoch,
            },
            RecoveredFact::Limits {
                max_targets_per_admission: 2,
                max_topic_bytes: 128,
                max_payload_bytes: PayloadBytes::new(128),
            },
            RecoveredFact::RouteTable {
                revision: Revision::new(0),
            },
            RecoveredFact::Session {
                session: SessionId::new(1),
                client_id: bytes(b"detached-1"),
                revision: Revision::new(1),
                expiry: SessionExpiry::Never,
                opened_by: None,
                detached: None,
                owner: None,
            },
            RecoveredFact::Session {
                session: SessionId::new(2),
                client_id: bytes(b"active-2"),
                revision: Revision::new(1),
                expiry: SessionExpiry::Never,
                opened_by: None,
                detached: None,
                owner: None,
            },
        ];
        assert!(
            apply(
                &mut owner,
                Input::Recovery {
                    facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                    last: true,
                },
            )
            .is_empty()
        );
        assert_eq!(owner.sessions.len(), 2);
        owner
    }

    /// Mirrors `MSessionOpenBatch-reach-mixed-capacity.cfg`: with a full
    /// session table (`max_sessions = 2`) and no active flights, a fresh
    /// opening is marked batch-safe and a distinct detached session can resume
    /// alongside it in the same batch. The store refuses the fresh open for
    /// capacity and commits the detached resume (`session_present: true`).
    #[test]
    fn mixed_capacity_batch_refuses_fresh_open_and_commits_detached_resume() {
        for refuse_first in [true, false] {
            let mut owner = mixed_capacity_owner();

            // 1. Fresh client at capacity is admitted with batch_safe = true when idle.
            assert!(matches!(
                owner.step(
                    Input::OpenSessionWillAt {
                        owner: None,
                        connection: ConnectionGeneration::new(10),
                        client_id: bytes(b"fresh-3"),
                        clean_start: false,
                        expiry: SessionExpiry::Never,
                        now: 1,
                        will: None,
                    },
                    TURN,
                ),
                StepOutcome::Applied { .. }
            ));
            let fresh_effects = drain(&mut owner);
            let (fresh_eid, fresh_op) = fresh_effects
                .iter()
                .find_map(|(id, e)| match e {
                    Effect::Persist { command } => Some((*id, command.recipe.operation())),
                    _ => None,
                })
                .expect("fresh Persist");

            // 2. Distinct detached session resumes alongside it in the same batch.
            assert!(matches!(
                owner.step(
                    Input::OpenSessionWillAt {
                        owner: None,
                        connection: ConnectionGeneration::new(11),
                        client_id: bytes(b"detached-1"),
                        clean_start: false,
                        expiry: SessionExpiry::Never,
                        now: 2,
                        will: None,
                    },
                    TURN,
                ),
                StepOutcome::Applied { .. }
            ));
            let resume_effects = drain(&mut owner);
            assert_eq!(owner.lifecycle_count(), 2);

            let apply_refusal = |owner: &mut Owner| {
                let out = apply(
                    owner,
                    Input::StoreResult {
                        effect: fresh_eid,
                        operation: fresh_op,
                        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                            RejectReason::SessionCapacityExceeded,
                        )),
                    },
                );
                assert!(
                    out.iter().any(|(_, e)| matches!(
                        e,
                        Effect::SessionRefused {
                            connection,
                            reason: 0x97,
                        } if *connection == ConnectionGeneration::new(10)
                    )),
                    "fresh open at capacity must emit SessionRefused(0x97) (refuse_first={refuse_first}): {out:?}"
                );
                assert!(
                    !out.iter()
                        .any(|(_, e)| matches!(e, Effect::EmitFrame { .. })),
                    "refused fresh open must not emit CONNACK"
                );
            };

            let apply_resume = |owner: &mut Owner| {
                let mut change = opened(1, SessionExpiry::Never);
                if let SessionChange::Opened {
                    session_present, ..
                } = &mut change
                {
                    *session_present = true;
                }
                let (_, out) = known(owner, &resume_effects, change);
                assert!(
                    out.iter().any(|(_, e)| matches!(
                        e,
                        Effect::EmitFrame {
                            connection,
                            frame: OutboundFrame::Connack { session_present: true },
                            ..
                        } if connection.generation == ConnectionGeneration::new(11)
                    )),
                    "detached resume must emit CONNACK with session_present=true (refuse_first={refuse_first}): {out:?}"
                );
            };

            if refuse_first {
                apply_refusal(&mut owner);
                apply_resume(&mut owner);
            } else {
                apply_resume(&mut owner);
                apply_refusal(&mut owner);
            }

            assert_eq!(owner.lifecycle_count(), 0);
            assert_eq!(owner.sessions.len(), 2);
            assert_eq!(
                owner.connection_of(SessionId::new(1)),
                Some(ConnectionGeneration::new(11))
            );
            assert_eq!(owner.connection_of(SessionId::new(3)), None);
        }
    }

    /// Lot 14, slice 2: the mixed batch of `mixed_capacity_owner` whose
    /// group commit was durable while both answers were lost
    /// (`PendingOrUnknown`, a logged commit whose call failed). The owner
    /// knows nothing yet and keeps both flights; each is resolved by its
    /// own `ResolveAndFence`, answered from its receipt as the store answers
    /// it (`openings_are_decided_once` of `mqttiumd-store-volatile`):
    /// the fresh open refused at capacity, the resume committed. The owner
    /// then holds what the store holds, in either order of resolution.
    #[test]
    fn a_mixed_batch_answered_unknown_is_resolved_from_each_receipt() {
        for refuse_first in [true, false] {
            let mut owner = mixed_capacity_owner();
            for (connection, client_id) in [(10, b"fresh-3".as_slice()), (11, b"detached-1")] {
                apply(
                    &mut owner,
                    Input::OpenSessionWillAt {
                        owner: None,
                        connection: ConnectionGeneration::new(connection),
                        client_id: bytes(client_id),
                        clean_start: false,
                        expiry: SessionExpiry::Never,
                        now: connection,
                        will: None,
                    },
                );
            }
            let flights = owner.lifecycle.as_slice().to_vec();
            assert_eq!(flights.len(), 2, "both opens are in flight together");
            // Each undecided answer spends the open's prompt resolution at
            // once (ADR 0071).
            let mut prompt = Vec::new();
            for flight in &flights {
                let out = apply(
                    &mut owner,
                    Input::StoreResult {
                        effect: flight.in_flight.answers.persist_id(),
                        operation: flight.command.operation,
                        reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                    },
                );
                assert!(
                    !out.iter().any(|(_, e)| matches!(
                        e,
                        Effect::EmitFrame { .. } | Effect::SessionRefused { .. }
                    )),
                    "an unknown answer is neither a CONNACK nor a refusal: {out:?}"
                );
                prompt.extend(out.iter().filter_map(|(id, e)| match e {
                    Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                    _ => None,
                }));
            }
            assert_eq!(owner.lifecycle_count(), 2, "nothing is guessed");
            assert_eq!(owner.connection_of(SessionId::new(1)), None);

            // The receipt of each operation, as the store returns it.
            let receipt = |connection: ConnectionGeneration| {
                if connection == ConnectionGeneration::new(10) {
                    StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded)
                } else {
                    let mut change = opened(1, SessionExpiry::Never);
                    if let SessionChange::Opened {
                        session_present, ..
                    } = &mut change
                    {
                        *session_present = true;
                    }
                    StoreOutcome::Committed(CommitFacts::SessionLifecycle(change))
                }
            };
            let mut order = flights.clone();
            if !refuse_first {
                order.reverse();
            }
            let mut refused = false;
            let mut connack = false;
            for flight in &order {
                let (effect, operation) = prompt
                    .iter()
                    .copied()
                    .find(|(_, operation)| *operation == flight.command.operation)
                    .expect("the undecided open is resolved by the store");
                assert!(
                    apply(
                        &mut owner,
                        Input::Deadline {
                            token: flight.in_flight.deadline,
                            now: LogicalTime::new(10_000),
                        },
                    )
                    .is_empty(),
                    "its first deadline no longer resolves it"
                );
                let out = apply(
                    &mut owner,
                    Input::StoreResult {
                        effect,
                        operation,
                        reply: StoreReply::Outcome(receipt(flight.connection)),
                    },
                );
                refused |= out.iter().any(|(_, e)| {
                    matches!(
                        e,
                        Effect::SessionRefused {
                            connection,
                            reason: 0x97,
                        } if *connection == ConnectionGeneration::new(10)
                    )
                });
                connack |= out.iter().any(|(_, e)| {
                    matches!(
                        e,
                        Effect::EmitFrame {
                            connection,
                            frame: OutboundFrame::Connack { session_present: true },
                            ..
                        } if connection.generation == ConnectionGeneration::new(11)
                    )
                });
            }
            assert!(refused, "the fresh open is refused from its receipt");
            assert!(connack, "the resume is acknowledged from its receipt");
            assert_eq!(owner.lifecycle_count(), 0);
            assert_eq!(owner.sessions.len(), 2, "what the store holds");
            assert_eq!(
                owner.connection_of(SessionId::new(1)),
                Some(ConnectionGeneration::new(11))
            );
            assert_eq!(owner.connection_of(SessionId::new(3)), None);
        }
    }

    /// ADR 0071: one prompt resolution per session open, spent by its
    /// first deadline (after the open resolution delay) or by an undecided
    /// answer, whichever comes first; never a second one.
    mod prompt_resolution {
        use super::super::{Flight, MAX_CONCURRENT_SESSION_OPENS, PROMPT_OPEN_RESOLUTIONS, Prompt};
        use super::*;

        fn open(owner: &mut Owner, connection: u64, client: &[u8]) -> Vec<(EffectId, Effect)> {
            submit(owner, connection, client, SessionExpiry::Never)
        }
        fn flight_of(owner: &Owner, connection: u64) -> &Flight {
            owner
                .lifecycle
                .iter()
                .find(|f| f.connection == ConnectionGeneration::new(connection))
                .expect("the open is in flight")
        }
        fn armed(effects: &[(EffectId, Effect)]) -> Vec<u64> {
            effects
                .iter()
                .filter_map(|(_, e)| match e {
                    Effect::ArmDeadline { after, .. } => Some(after.get()),
                    _ => None,
                })
                .collect()
        }
        fn resolutions(effects: &[(EffectId, Effect)]) -> Vec<(EffectId, OperationId)> {
            effects
                .iter()
                .filter_map(|(id, e)| match e {
                    Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                    _ => None,
                })
                .collect()
        }
        fn deadline(owner: &mut Owner, token: DeadlineToken) -> Vec<(EffectId, Effect)> {
            apply(
                owner,
                Input::Deadline {
                    token,
                    now: LogicalTime::new(100),
                },
            )
        }
        fn reply(
            owner: &mut Owner,
            effect: EffectId,
            operation: OperationId,
            outcome: StoreOutcome,
        ) -> Vec<(EffectId, Effect)> {
            apply(
                owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(outcome),
                },
            )
        }
        fn connack(effects: &[(EffectId, Effect)], connection: u64) -> bool {
            effects.iter().any(|(_, e)| {
                matches!(
                    e,
                    Effect::EmitFrame {
                        connection: key,
                        frame: OutboundFrame::Connack { .. },
                        ..
                    } if key.generation == ConnectionGeneration::new(connection)
                )
            })
        }
        fn refusal(effects: &[(EffectId, Effect)]) -> Option<u8> {
            effects.iter().find_map(|(_, e)| match e {
                Effect::SessionRefused { reason, .. } => Some(*reason),
                _ => None,
            })
        }

        /// Trigger 1: no answer at all. The first deadline of the open
        /// falls after the open delay and resolves it; the next waits the
        /// full delay. A late undecided answer of the open then asks for
        /// nothing more, and the committed resolution acknowledges it.
        #[test]
        fn a_lost_open_answer_is_resolved_once_after_the_open_delay() {
            let mut owner = prompt_world(2);
            let submitted = open(&mut owner, 1, b"lost");
            assert_eq!(
                armed(&submitted),
                [OPEN_DELAY],
                "the first deadline of an open"
            );
            let flight = flight_of(&owner, 1).clone();
            let operation = flight.command.operation;
            let token = flight.in_flight.deadline().expect("armed");
            let probe = deadline(&mut owner, token);
            let [(effect, resolved)] = resolutions(&probe)[..] else {
                panic!("one prompt resolution: {probe:?}");
            };
            assert_eq!(resolved, operation);
            assert_eq!(armed(&probe), [DELAY], "every later resolution waits");
            assert!(deadline(&mut owner, token).is_empty(), "a deadline once");
            let late = reply(
                &mut owner,
                flight.in_flight.answers.persist_id(),
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(resolutions(&late).is_empty(), "no second prompt resolution");
            assert!(armed(&late).is_empty());
            let committed = reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(opened(
                    1,
                    SessionExpiry::Never,
                ))),
            );
            assert!(connack(&committed, 1), "{committed:?}");
            assert_eq!(owner.lifecycle_count(), 0);
        }

        /// Trigger 2: an undecided answer resolves the open at once, in
        /// place of its deadline, which no longer resolves anything. The
        /// resolution proves the open fenced: Server unavailable.
        #[test]
        fn an_undecided_open_answer_is_resolved_at_once_and_its_deadline_goes_stale() {
            let mut owner = prompt_world(2);
            open(&mut owner, 1, b"undecided");
            let flight = flight_of(&owner, 1).clone();
            let operation = flight.command.operation;
            let first = flight.in_flight.deadline().expect("armed");
            let probe = reply(
                &mut owner,
                flight.in_flight.answers.persist_id(),
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            let [(effect, resolved)] = resolutions(&probe)[..] else {
                panic!("one prompt resolution: {probe:?}");
            };
            assert_eq!(resolved, operation);
            assert_eq!(armed(&probe), [DELAY]);
            assert_ne!(flight_of(&owner, 1).in_flight.deadline(), Some(first));
            assert!(
                deadline(&mut owner, first).is_empty(),
                "the open deadline armed first resolves nothing"
            );
            let fenced = reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::RejectedCertain(RejectReason::Fenced),
            );
            assert_eq!(refusal(&fenced), Some(0x88), "{fenced:?}");
            assert!(!connack(&fenced, 1));
            assert_eq!(owner.lifecycle_count(), 0);
        }

        /// A prompt resolution left undecided spends the permission: the
        /// open is resolved again only after the full delay, and again
        /// after each.
        #[test]
        fn a_still_undecided_open_is_resolved_again_only_after_the_full_delay() {
            let mut owner = prompt_world(2);
            open(&mut owner, 1, b"persistent");
            let flight = flight_of(&owner, 1).clone();
            let operation = flight.command.operation;
            let probe = reply(
                &mut owner,
                flight.in_flight.answers.persist_id(),
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            let [(effect, _)] = resolutions(&probe)[..] else {
                panic!("one prompt resolution: {probe:?}");
            };
            let undecided = reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(
                undecided.is_empty(),
                "nothing before the full delay: {undecided:?}"
            );
            assert_eq!(flight_of(&owner, 1).prompt, Prompt::Spent);
            for _ in 0..2 {
                let token = flight_of(&owner, 1).in_flight.deadline().expect("armed");
                let retry = deadline(&mut owner, token);
                let [(effect, _)] = resolutions(&retry)[..] else {
                    panic!("one resolution per deadline: {retry:?}");
                };
                assert_eq!(armed(&retry), [DELAY]);
                let again = reply(
                    &mut owner,
                    effect,
                    operation,
                    StoreOutcome::PendingOrUnknown,
                );
                assert!(again.is_empty(), "{again:?}");
            }
            assert_eq!(owner.lifecycle_count(), 1, "reconciled in the background");
        }

        /// An undecided answer of an open already undecided, that spends
        /// no prompt, is a self-transition changing no deadline, no
        /// resolution and no prompt: it is absorbed. The undecided answer
        /// of the prompt resolution itself still spends the prompt.
        #[test]
        fn a_repeated_undecided_open_answer_is_absorbed() {
            let mut owner = prompt_world(2);
            open(&mut owner, 1, b"repeated");
            let flight = flight_of(&owner, 1).clone();
            let operation = flight.command.operation;
            let persist = flight.in_flight.answers.persist_id();
            let probe = reply(
                &mut owner,
                persist,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            let [(effect, _)] = resolutions(&probe)[..] else {
                panic!("one prompt resolution: {probe:?}");
            };
            assert!(!owner.last_step_absorbed());
            let undecided = flight_of(&owner, 1).clone();
            let again = reply(
                &mut owner,
                persist,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(again.is_empty(), "{again:?}");
            assert!(owner.last_step_absorbed(), "the copy changes nothing");
            assert!(!owner.last_step_may_unblock_work());
            assert_eq!(flight_of(&owner, 1), &undecided);

            let spent = reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(spent.is_empty(), "{spent:?}");
            assert!(!owner.last_step_absorbed(), "the prompt is spent");
            assert_eq!(flight_of(&owner, 1).prompt, Prompt::Spent);
            let spent_flight = flight_of(&owner, 1).clone();
            reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(owner.last_step_absorbed(), "a spent prompt is spent once");
            assert_eq!(flight_of(&owner, 1), &spent_flight);
        }

        /// A fenced open is refused as Server unavailable, one without room
        /// for its session or its Will as Quota exceeded, one without a
        /// receipt, which there is in a moment, as Server busy, and any other
        /// lifecycle rejection is 0x80.
        #[test]
        fn each_refused_open_keeps_its_own_reason() {
            for (reason, code) in [
                (RejectReason::Fenced, 0x88),
                (RejectReason::SessionCapacityExceeded, 0x97),
                (RejectReason::CapacityExceeded(Resource::PayloadBytes), 0x97),
                (RejectReason::CapacityExceeded(Resource::ReceiptSlots), 0x89),
                (RejectReason::PreconditionFailed, 0x80),
                (RejectReason::EpochClosed, 0x80),
            ] {
                let mut owner = prompt_world(2);
                open(&mut owner, 1, b"refused");
                let refused = answer(&mut owner, StoreOutcome::RejectedCertain(reason));
                assert_eq!(refusal(&refused), Some(code), "{reason:?}");
            }
        }

        /// Sixteen opens in flight, each answered undecided as a failed
        /// group commit answers them, and the prompt resolutions those
        /// answers asked for, with the deadline each open armed.
        fn failed_group(owner: &mut Owner) -> (Vec<Flight>, Vec<(EffectId, OperationId)>) {
            let opens = u64::try_from(MAX_CONCURRENT_SESSION_OPENS).unwrap();
            for connection in 1..=opens {
                open(owner, connection, connection.to_string().as_bytes());
            }
            assert_eq!(owner.lifecycle_count(), MAX_CONCURRENT_SESSION_OPENS);
            let flights: Vec<Flight> = owner.lifecycle.to_vec();
            let mut prompt = Vec::new();
            for flight in &flights {
                let out = reply(
                    owner,
                    flight.in_flight.answers.persist_id(),
                    flight.command.operation,
                    StoreOutcome::PendingOrUnknown,
                );
                let probes = resolutions(&out);
                // A probing open waits the full delay; one that found no
                // place tries again after the open delay.
                let expected = if probes.is_empty() { OPEN_DELAY } else { DELAY };
                assert_eq!(armed(&out), [expected]);
                prompt.extend(probes);
                assert!(probing(owner) <= PROMPT_OPEN_RESOLUTIONS);
            }
            assert_eq!(prompt.len(), PROMPT_OPEN_RESOLUTIONS);
            for flight in &flights {
                let token = flight.in_flight.deadline().expect("armed");
                assert!(deadline(owner, token).is_empty(), "stale");
            }
            (flights, prompt)
        }
        fn probing(owner: &Owner) -> usize {
            owner
                .lifecycle
                .iter()
                .filter(|f| matches!(f.prompt, Prompt::Probing(_)))
                .count()
        }
        /// Fires the deadline each waiting open (`Allowed`) holds now, and
        /// returns the prompt resolutions it emitted.
        fn waiting_deadlines(owner: &mut Owner) -> Vec<(EffectId, OperationId)> {
            let waiting: Vec<DeadlineToken> = owner
                .lifecycle
                .iter()
                .filter(|f| f.prompt == Prompt::Allowed)
                .map(|f| f.in_flight.deadline().expect("armed"))
                .collect();
            let mut probes = Vec::new();
            for token in waiting {
                let out = deadline(owner, token);
                let emitted = resolutions(&out);
                let expected = if emitted.is_empty() {
                    OPEN_DELAY
                } else {
                    DELAY
                };
                assert_eq!(armed(&out), [expected]);
                probes.extend(emitted);
                assert!(probing(owner) <= PROMPT_OPEN_RESOLUTIONS);
            }
            probes
        }

        /// A transient failure of a group of sixteen opens: four prompt
        /// resolutions at once, the others as their answers free places,
        /// at the open delay. Every open gets exactly one, none is lost,
        /// never more than `PROMPT_OPEN_RESOLUTIONS` are unanswered, and
        /// all are answered within four open delays.
        #[test]
        fn a_failed_group_of_opens_gets_every_prompt_resolution_a_few_at_a_time() {
            let mut owner = prompt_world(32);
            let (flights, mut pending) = failed_group(&mut owner);
            let mut per_open = BTreeMap::<OperationId, usize>::new();
            let mut rounds = 0;
            while !pending.is_empty() {
                rounds += 1;
                for (effect, operation) in core::mem::take(&mut pending) {
                    *per_open.entry(operation).or_default() += 1;
                    let fenced = reply(
                        &mut owner,
                        effect,
                        operation,
                        StoreOutcome::RejectedCertain(RejectReason::Fenced),
                    );
                    assert_eq!(refusal(&fenced), Some(0x88));
                }
                pending = waiting_deadlines(&mut owner);
            }
            assert_eq!(
                rounds,
                MAX_CONCURRENT_SESSION_OPENS / PROMPT_OPEN_RESOLUTIONS
            );
            assert_eq!(owner.lifecycle_count(), 0, "every open answered");
            assert_eq!(per_open.len(), flights.len());
            assert!(per_open.values().all(|count| *count == 1), "{per_open:?}");
        }

        /// The prompt resolutions stay unanswered: the waiting opens try
        /// again at each open delay and emit nothing while no place frees.
        /// The full delay frees the four places (their opens resolved again
        /// as every later time); the waiting opens then get theirs.
        #[test]
        fn opens_wait_for_a_place_while_the_prompt_resolutions_stay_unanswered() {
            let mut owner = prompt_world(32);
            let (_, first) = failed_group(&mut owner);
            for _ in 0..3 {
                assert!(waiting_deadlines(&mut owner).is_empty());
            }
            let waiting = MAX_CONCURRENT_SESSION_OPENS - PROMPT_OPEN_RESOLUTIONS;
            let allowed = || {
                owner
                    .lifecycle
                    .iter()
                    .filter(|f| f.prompt == Prompt::Allowed)
                    .count()
            };
            assert_eq!(allowed(), waiting);
            for (_, operation) in &first {
                let token = owner
                    .lifecycle
                    .iter()
                    .find(|f| f.in_flight.operation == *operation)
                    .and_then(|f| f.in_flight.deadline())
                    .expect("armed");
                let retry = deadline(&mut owner, token);
                assert_eq!(resolutions(&retry).len(), 1, "a later resolution");
                assert_eq!(armed(&retry), [DELAY]);
            }
            assert_eq!(probing(&owner), 0, "the places are free");
            let second = waiting_deadlines(&mut owner);
            assert_eq!(second.len(), PROMPT_OPEN_RESOLUTIONS);
            assert!(second.iter().all(|probe| !first.contains(probe)));
            assert!(
                second
                    .iter()
                    .all(|(_, op)| first.iter().all(|(_, earlier)| earlier != op)),
                "an open gets one prompt resolution"
            );
        }

        /// The deadline of a close, or of any lifecycle command that is not
        /// an open, keeps the full delay and never resolves promptly.
        #[test]
        fn a_lifecycle_command_other_than_an_open_keeps_the_full_delay() {
            let mut owner = prompt_world(2);
            let first = submit(&mut owner, 1, b"closing", SessionExpiry::OnDisconnect);
            known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
            let close = apply(
                &mut owner,
                Input::ConnectionClosed {
                    connection: ConnectionGeneration::new(1),
                },
            );
            assert_eq!(armed(&close), [DELAY]);
            assert_eq!(owner.lifecycle.first().unwrap().prompt, Prompt::Never);
            let undecided = answer(&mut owner, StoreOutcome::PendingOrUnknown);
            assert!(resolutions(&undecided).is_empty(), "{undecided:?}");
        }
    }

    /// A session end fenced by its resolution never executed, but the end
    /// itself is still owed: the owner keeps it and issues it again, under
    /// a fresh operation and with the exact disposition, after the
    /// resolution delay (the medium that left it undecided may still be
    /// failing).
    mod fenced_end {
        use super::super::Flight;
        use super::*;

        fn fenced(owner: &mut Owner) -> (Flight, Vec<(EffectId, Effect)>) {
            let flight = owner.lifecycle.first().unwrap().clone();
            let effects = answer(owner, StoreOutcome::PendingOrUnknown);
            assert!(effects.is_empty(), "{effects:?}");
            let resolve = apply(
                owner,
                Input::Deadline {
                    token: flight.in_flight.deadline().expect("armed"),
                    now: LogicalTime::new(DELAY),
                },
            );
            let effect = resolve
                .iter()
                .find_map(|(id, e)| match e {
                    Effect::ResolveAndFence { operation }
                        if *operation == flight.command.operation =>
                    {
                        Some(*id)
                    }
                    _ => None,
                })
                .expect("the original operation is resolved");
            let effects = apply(
                owner,
                Input::StoreResult {
                    effect,
                    operation: flight.command.operation,
                    reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
                },
            );
            (flight, effects)
        }

        /// Fences the end in flight and returns the one issued again in
        /// its place: not at once, after the full resolution delay, under
        /// a fresh operation, with the same action.
        fn issued_again(owner: &mut Owner) -> Flight {
            let (original, effects) = fenced(owner);
            assert!(
                !effects
                    .iter()
                    .any(|(_, e)| matches!(e, Effect::Persist { .. })),
                "a fenced end is issued again at once: {effects:?}"
            );
            let token = effects
                .iter()
                .find_map(|(_, e)| match e {
                    Effect::ArmDeadline { token, after } if after.get() == DELAY => Some(*token),
                    _ => None,
                })
                .expect("fenced_session_end_forgotten");
            let effects = apply(
                owner,
                Input::Deadline {
                    token,
                    now: LogicalTime::new(2 * DELAY),
                },
            );
            let command = effects
                .iter()
                .find_map(|(_, e)| match e {
                    Effect::Persist { command } => match command.recipe.get() {
                        Recipe::SessionLifecycle(command) => Some(command.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .expect("the fenced end is issued again");
            assert_ne!(command.operation, original.command.operation);
            assert!(command.operation > original.command.operation);
            assert_eq!(
                command.action, original.command.action,
                "the disposition is kept"
            );
            let flight = owner.lifecycle.first().unwrap().clone();
            assert_eq!(flight.command, command);
            assert_eq!(flight.connection, original.connection);
            assert_eq!(owner.lifecycle.len(), 1);
            flight
        }

        fn will_session(owner: &mut Owner, expiry: SessionExpiry) -> OperationId {
            let effects = apply(
                owner,
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(1),
                    client_id: bytes(b"w"),
                    clean_start: false,
                    expiry,
                    now: 10,
                    will: None,
                },
            );
            known(owner, &effects, opened(1, expiry)).0
        }

        fn end_will(
            owner: &mut Owner,
            opened_by: OperationId,
            expiry: SessionExpiry,
            publish: bool,
        ) {
            let effects = apply(
                owner,
                Input::EndSessionWill {
                    connection: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(1),
                    },
                    opened_by: Some(opened_by),
                    expiry,
                    observed_at: 11,
                    publish,
                },
            );
            assert!(
                effects
                    .iter()
                    .any(|(_, e)| matches!(e, Effect::Persist { .. }))
            );
        }

        #[test]
        fn a_fenced_will_end_on_loss_is_issued_again_and_publishes_once() {
            let mut owner = prompt_world(2);
            let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
            end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::EndWill { publish: true, observed_at: 11, guard, .. }
                    if guard.opened_by == Some(opened_by)
            ));
            let effects = answer(
                &mut owner,
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
            );
            assert!(effects.iter().any(|(_, e)| matches!(
                e,
                Effect::SessionChanged { operation, .. } if *operation == again.command.operation
            )));
            assert!(owner.sessions.is_empty());
            assert!(owner.lifecycle.is_empty());
        }

        #[test]
        fn a_fenced_normal_disconnect_keeps_the_cancellation_and_the_expiry_override() {
            let mut owner = prompt_world(2);
            let opened_by = will_session(&mut owner, SessionExpiry::Never);
            end_will(&mut owner, opened_by, SessionExpiry::After(5), false);
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::EndWill {
                    publish: false,
                    expiry: SessionExpiry::After(5),
                    observed_at: 11,
                    ..
                }
            ));
        }

        #[test]
        fn a_fenced_close_of_an_ephemeral_session_is_issued_again() {
            let mut owner = prompt_world(2);
            let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
            apply(
                &mut owner,
                Input::ConnectionClosed {
                    connection: ConnectionGeneration::new(1),
                },
            );
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::Close { guard, reason: SessionEndReason::TransportLost }
                    if guard.opened_by == Some(opened_by)
            ));
            assert_eq!(
                owner.sessions.len(),
                1,
                "nothing is guessed before the commit"
            );
        }

        #[test]
        fn a_fenced_detach_keeps_its_observation_time_and_expiry() {
            let mut owner = prompt_world(2);
            let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 9);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
            apply(
                &mut owner,
                Input::DetachSession {
                    connection: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(1),
                    },
                    opened_by: Some(opened_by),
                    expiry: SessionExpiry::After(7),
                    observed_at: 123,
                },
            );
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::Detach {
                    expiry: SessionExpiry::After(7),
                    observed_at: 123,
                    ..
                }
            ));
        }

        #[test]
        fn a_fenced_expiry_is_issued_again_for_the_same_detachment() {
            let mut owner = prompt_world(2);
            let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
            let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(opened_by),
                    },
                    detached,
                    now: 1_000_000_000,
                },
            );
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::Expire { detached: d, now: 1_000_000_000, .. } if d == detached
            ));
        }

        #[test]
        fn a_fenced_close_after_a_refused_takeover_is_issued_again() {
            let mut owner = prompt_world(2);
            let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
            let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
            submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
            let refused = answer(
                &mut owner,
                StoreOutcome::RejectedCertain(RejectReason::Fenced),
            );
            assert!(
                refused
                    .iter()
                    .any(|(_, e)| matches!(e, Effect::SessionRefused { .. }))
            );
            let again = issued_again(&mut owner);
            assert!(matches!(
                again.command.action,
                SessionAction::Close { guard, .. } if guard.opened_by == Some(opened_by)
            ));
        }

        /// Two fences in a row, then a commit: one end committed, its
        /// disposition unchanged; meanwhile a successor waits, and the
        /// original operation's late answers are absorbed.
        #[test]
        fn two_fences_then_a_commit_end_the_session_once_before_a_successor_opens() {
            let mut owner = prompt_world(2);
            let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
            end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
            let original = owner.lifecycle.first().unwrap().clone();
            let first = issued_again(&mut owner);
            // A successor of the same client waits for the old disposition.
            let successor = owner.step(
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(2),
                    client_id: bytes(b"w"),
                    clean_start: false,
                    expiry: SessionExpiry::OnDisconnect,
                    now: 30_000,
                    will: None,
                },
                TURN,
            );
            assert!(
                matches!(successor, StepOutcome::NeedCapacity { .. }),
                "{successor:?}"
            );
            let second = issued_again(&mut owner);
            assert!(second.command.operation > first.command.operation);
            assert_eq!(second.command.action, original.command.action);
            // A late repeat of the first fence changes nothing.
            assert!(
                apply(
                    &mut owner,
                    Input::StoreResult {
                        effect: original.in_flight.answers.persist_id(),
                        operation: original.command.operation,
                        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                            RejectReason::Fenced
                        )),
                    },
                )
                .is_empty()
            );
            let effects = answer(
                &mut owner,
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
            );
            let ends = effects
                .iter()
                .filter(|(_, e)| {
                    matches!(
                        e,
                        Effect::SessionChanged {
                            change: SessionChange::Closed { .. },
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(ends, 1);
            assert!(owner.sessions.is_empty());
            assert!(owner.lifecycle.is_empty());
            let successor = apply(
                &mut owner,
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(2),
                    client_id: bytes(b"w"),
                    clean_start: false,
                    expiry: SessionExpiry::OnDisconnect,
                    now: 30_000,
                    will: None,
                },
            );
            assert!(
                successor
                    .iter()
                    .any(|(_, e)| matches!(e, Effect::Persist { .. }))
            );
        }

        /// An end issued again and left undecided is resolved under its own
        /// operation, never the fenced one.
        #[test]
        fn an_undecided_reissue_is_resolved_under_its_own_operation() {
            let mut owner = prompt_world(2);
            let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
            end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
            let again = issued_again(&mut owner);
            answer(&mut owner, StoreOutcome::PendingOrUnknown);
            let resolve = apply(
                &mut owner,
                Input::Deadline {
                    token: again.in_flight.deadline().expect("armed"),
                    now: LogicalTime::new(3 * DELAY),
                },
            );
            assert!(resolve.iter().any(|(_, e)| matches!(
                e,
                Effect::ResolveAndFence { operation } if *operation == again.command.operation
            )));
        }

        /// A refusal other than a fence is the store's decision: the end is
        /// not issued again.
        #[test]
        fn a_refusal_other_than_a_fence_is_not_issued_again() {
            let mut owner = prompt_world(2);
            let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
            known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
            apply(
                &mut owner,
                Input::ConnectionClosed {
                    connection: ConnectionGeneration::new(1),
                },
            );
            let effects = answer(
                &mut owner,
                StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded),
            );
            assert!(
                !effects
                    .iter()
                    .any(|(_, e)| matches!(e, Effect::ArmDeadline { .. }))
            );
            assert!(owner.lifecycle.is_empty());
        }
    }
}
